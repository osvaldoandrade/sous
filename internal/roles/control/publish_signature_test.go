package control

// Publish-time signature gate tests for E5.02. These tests cover the
// three exit points from verifyPublishSignature():
//
//   - missing header + required=true  -> CS_SIGNATURE_MISSING (400)
//   - bad signature                   -> CS_SIGNATURE_INVALID (400)
//   - valid signature                 -> 200 + Signature persisted
//
// The publishes send no configuration, so the version takes the manifest's
// limits and capabilities, and the fixture signs that configuration
// (manifestConfig).

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/signing"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

type signatureFixture struct {
	draft      api.DraftRecord
	bundleSHA  string
	keyPair    signing.KeyPair
	keyRec     api.TenantSigningKey
	signature  []byte
	signatureB string
}

// manifestConfig is the configuration of a version published from the
// manifest of manifestWithImports without a configuration in the request:
// the control plane takes the manifest's limits and capabilities.
func manifestConfig() api.VersionConfig {
	return api.VersionConfig{
		TimeoutMS:      1000,
		MemoryMB:       64,
		MaxConcurrency: 1,
		Capabilities: map[string]any{
			"kv":    map[string]any{"prefixes": []string{"ctr:"}, "ops": []string{"get", "set", "del"}},
			"codeq": map[string]any{"publish_topics": []string{"jobs.*"}},
			"http":  map[string]any{"allow_hosts": []string{"example.com"}, "timeout_ms": 1000},
		},
	}
}

// signedPayload returns the payload a publish with the configuration cfg
// signs with the key kid.
func signedPayload(t *testing.T, kid, sha, tenant, namespace, function string, cfg api.VersionConfig) []byte {
	t.Helper()
	payload, err := signing.VersionPayload(kid, sha, tenant, namespace, function, cfg)
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	return payload
}

func newSignatureFixture(t *testing.T, tenant, namespace, function string) signatureFixture {
	t.Helper()
	files := map[string][]byte{
		"function.js":   []byte(`export default function(){ return { statusCode: 200, body: "ok" } }`),
		"manifest.json": manifestWithImports(t, nil),
	}
	draft, sha := freezeDraftBundle(t, files)
	pair := signing.Generate()
	rec := api.TenantSigningKey{
		KID:         "kid_test1234",
		Algorithm:   signing.Algorithm,
		PublicKey:   pair.Public,
		CreatedAtMS: time.Now().UnixMilli(),
	}
	sig := signing.Sign(signedPayload(t, rec.KID, sha, tenant, namespace, function, manifestConfig()), pair.Private)
	return signatureFixture{
		draft:      draft,
		bundleSHA:  sha,
		keyPair:    pair,
		keyRec:     rec,
		signature:  sig,
		signatureB: signing.Header(rec.KID, sig),
	}
}

func (f signatureFixture) newStore(draft api.DraftRecord) *testutil.FakePersistence {
	return &testutil.FakePersistence{
		GetSigningKeyFn: func(context.Context, string) (api.TenantSigningKey, error) { return f.keyRec, nil },
		GetDraftFn: func(context.Context, string, string, string, string) (api.DraftRecord, error) {
			return draft, nil
		},
		PublishVersionFn: func(_ context.Context, _ persistence.Publication) error {
			return nil
		},
		MarkDraftConsumedFn: func(context.Context, string, string, string, string, time.Duration) error { return nil },
	}
}

func TestPublishVersionSignatureMissingWhenRequired(t *testing.T) {
	tenant, namespace, function := "t_abc123", "ns1", "fn1"
	fx := newSignatureFixture(t, tenant, namespace, function)
	store := fx.newStore(fx.draft)
	s := newControlServer(store, &testutil.FakeMessaging{})
	s.cfg.Plugins.Signing.Required = true

	w := httptest.NewRecorder()
	req := controlRequest(http.MethodPost, "/publish", `{"draft_id":"drf_1"}`, map[string]string{
		"tenant": tenant, "namespace": namespace, "name": function,
	}, principalWith(tenant, "cs:function:publish"))
	s.publishVersion(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d body=%s", w.Code, w.Body.String())
	}
	if code := parseErrorCode(t, w.Body.Bytes()); code != cserrors.CSSignatureMissing {
		t.Fatalf("expected CSSignatureMissing, got %s", code)
	}
}

func TestPublishVersionSignatureMissingToleratedWhenNotRequired(t *testing.T) {
	tenant, namespace, function := "t_abc123", "ns1", "fn1"
	fx := newSignatureFixture(t, tenant, namespace, function)
	store := fx.newStore(fx.draft)
	var captured *api.BundleSignature
	store.PublishVersionFn = func(_ context.Context, pub persistence.Publication) error {
		captured = pub.Version.Signature
		return nil
	}
	s := newControlServer(store, &testutil.FakeMessaging{})
	s.cfg.Plugins.Signing.Required = false

	w := httptest.NewRecorder()
	req := controlRequest(http.MethodPost, "/publish", `{"draft_id":"drf_1"}`, map[string]string{
		"tenant": tenant, "namespace": namespace, "name": function,
	}, principalWith(tenant, "cs:function:publish"))
	s.publishVersion(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d body=%s", w.Code, w.Body.String())
	}
	if captured != nil {
		t.Fatalf("did not expect a signature on the version record: %+v", captured)
	}
}

func TestPublishVersionSignatureInvalid(t *testing.T) {
	tenant, namespace, function := "t_abc123", "ns1", "fn1"
	fx := newSignatureFixture(t, tenant, namespace, function)
	store := fx.newStore(fx.draft)
	s := newControlServer(store, &testutil.FakeMessaging{})
	s.cfg.Plugins.Signing.Required = true

	other := signing.Generate()
	badSig := signing.Sign(signedPayload(t, fx.keyRec.KID, fx.bundleSHA, tenant, namespace, function, manifestConfig()), other.Private)

	w := httptest.NewRecorder()
	req := controlRequest(http.MethodPost, "/publish", `{"draft_id":"drf_1"}`, map[string]string{
		"tenant": tenant, "namespace": namespace, "name": function,
	}, principalWith(tenant, "cs:function:publish"))
	req.Header.Set(SignatureHeader, signing.Header(fx.keyRec.KID, badSig))
	s.publishVersion(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d body=%s", w.Code, w.Body.String())
	}
	if code := parseErrorCode(t, w.Body.Bytes()); code != cserrors.CSSignatureInvalid {
		t.Fatalf("expected CSSignatureInvalid, got %s", code)
	}
}

func TestPublishVersionSignatureMalformedBase64(t *testing.T) {
	tenant, namespace, function := "t_abc123", "ns1", "fn1"
	fx := newSignatureFixture(t, tenant, namespace, function)
	store := fx.newStore(fx.draft)
	s := newControlServer(store, &testutil.FakeMessaging{})

	w := httptest.NewRecorder()
	req := controlRequest(http.MethodPost, "/publish", `{"draft_id":"drf_1"}`, map[string]string{
		"tenant": tenant, "namespace": namespace, "name": function,
	}, principalWith(tenant, "cs:function:publish"))
	req.Header.Set(SignatureHeader, "not!base64@@")
	s.publishVersion(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d body=%s", w.Code, w.Body.String())
	}
	if code := parseErrorCode(t, w.Body.Bytes()); code != cserrors.CSSignatureInvalid {
		t.Fatalf("expected CSSignatureInvalid, got %s", code)
	}
}

func TestPublishVersionSignatureKeyNotFound(t *testing.T) {
	tenant, namespace, function := "t_abc123", "ns1", "fn1"
	files := map[string][]byte{
		"function.js":   []byte(`export default function(){ return { statusCode: 200, body: "ok" } }`),
		"manifest.json": manifestWithImports(t, nil),
	}
	draft, sha := freezeDraftBundle(t, files)
	pair := signing.Generate()
	sig := signing.Sign(signedPayload(t, "kid_none", sha, tenant, namespace, function, manifestConfig()), pair.Private)
	store := &testutil.FakePersistence{
		GetDraftFn: func(context.Context, string, string, string, string) (api.DraftRecord, error) {
			return draft, nil
		},
	}
	s := newControlServer(store, &testutil.FakeMessaging{})

	w := httptest.NewRecorder()
	req := controlRequest(http.MethodPost, "/publish", `{"draft_id":"drf_1"}`, map[string]string{
		"tenant": tenant, "namespace": namespace, "name": function,
	}, principalWith(tenant, "cs:function:publish"))
	req.Header.Set(SignatureHeader, signing.Header("kid_none", sig))
	s.publishVersion(w, req)
	if w.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d body=%s", w.Code, w.Body.String())
	}
	if code := parseErrorCode(t, w.Body.Bytes()); code != cserrors.CSSignatureKeyNotFound {
		t.Fatalf("expected CSSignatureKeyNotFound, got %s", code)
	}
}

func TestPublishVersionValidSignaturePersisted(t *testing.T) {
	tenant, namespace, function := "t_abc123", "ns1", "fn1"
	fx := newSignatureFixture(t, tenant, namespace, function)
	store := fx.newStore(fx.draft)
	var captured *api.BundleSignature
	store.PublishVersionFn = func(_ context.Context, pub persistence.Publication) error {
		captured = pub.Version.Signature
		return nil
	}
	s := newControlServer(store, &testutil.FakeMessaging{})
	s.cfg.Plugins.Signing.Required = true

	w := httptest.NewRecorder()
	req := controlRequest(http.MethodPost, "/publish", `{"draft_id":"drf_1"}`, map[string]string{
		"tenant": tenant, "namespace": namespace, "name": function,
	}, principalWith(tenant, "cs:function:publish"))
	req.Header.Set(SignatureHeader, fx.signatureB)
	s.publishVersion(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d body=%s", w.Code, w.Body.String())
	}
	if captured == nil {
		t.Fatal("publish handler did not persist a signature record")
	}
	if captured.KID != fx.keyRec.KID {
		t.Fatalf("kid=%s want=%s", captured.KID, fx.keyRec.KID)
	}
	if captured.Algorithm != signing.Algorithm {
		t.Fatalf("algorithm=%s", captured.Algorithm)
	}
	if string(captured.Sig) != string(fx.signature) {
		t.Fatal("persisted signature bytes drift from input")
	}
	payload := signedPayload(t, fx.keyRec.KID, fx.bundleSHA, tenant, namespace, function, manifestConfig())
	if !signing.Verify(payload, captured.Sig, fx.keyPair.Public) {
		t.Fatal("persisted signature no longer verifies")
	}
}
