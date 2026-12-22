package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/signing"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// signedConfig is a complete configuration: the control plane stores it as
// it is sent, without taking anything from the manifest. Its capabilities
// are those of the manifest, as a request names them.
func signedConfig() domain.VersionConfig {
	return domain.VersionConfig{
		TimeoutMS:      1000,
		MemoryMB:       64,
		MaxConcurrency: 2,
		Env:            map[string]string{"MODE": "prod"},
		Capabilities: map[string]any{
			"kv":    map[string]any{"prefixes": []any{"ctr:"}, "ops": []any{"get", "set", "del"}},
			"codeq": map[string]any{"publish_topics": []any{"jobs.*"}},
			"http":  map[string]any{"allow_hosts": []any{"example.com"}, "timeout_ms": 1000},
		},
		Authz:   domain.VersionAuthz{InvokeHTTPRoles: []string{"role:app"}},
		Secrets: []string{"DB_URL"},
	}
}

// signPublish returns the X-CS-Signature header of a publish of the fixture's
// bundle with cfg, made with the fixture's key.
func signPublish(t *testing.T, fx signatureFixture, tenant, namespace, function string, cfg domain.VersionConfig) string {
	t.Helper()
	payload := signedPayload(t, fx.keyRec.KID, fx.bundleSHA, tenant, namespace, function, cfg)
	return signing.Header(fx.keyRec.KID, signing.Sign(payload, fx.keyPair.Private))
}

func publishWith(t *testing.T, s *server, tenant, namespace, function, header string, cfg domain.VersionConfig) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(api.PublishVersionRequest{DraftID: "drf_1", Config: versionConfigOf(cfg)})
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	req := controlRequest(http.MethodPost, "/publish", string(body), map[string]string{
		"tenant": tenant, "namespace": namespace, "name": function,
	}, principalWith(tenant, "cs:function:publish"))
	req.Header.Set(SignatureHeader, header)
	s.publishVersion(w, req)
	return w
}

// The signature of a publish covers the configuration of the version: the
// header of one publish does not publish the same bundle with another
// configuration.
func TestPublishSignatureCoversTheConfiguration(t *testing.T) {
	tenant, namespace, function := "t_abc123", "ns1", "fn1"
	fx := newSignatureFixture(t, tenant, namespace, function)
	header := signPublish(t, fx, tenant, namespace, function, signedConfig())

	tests := []struct {
		name   string
		change func(*domain.VersionConfig)
	}{
		{"timeout", func(c *domain.VersionConfig) { c.TimeoutMS = 60000 }},
		{"memory", func(c *domain.VersionConfig) { c.MemoryMB = 4096 }},
		{"max concurrency", func(c *domain.VersionConfig) { c.MaxConcurrency = 100 }},
		{"env", func(c *domain.VersionConfig) { c.Env = map[string]string{"MODE": "debug"} }},
		{"http roles", func(c *domain.VersionConfig) {
			c.Authz.InvokeHTTPRoles = append(c.Authz.InvokeHTTPRoles, "role:anyone")
		}},
		{"schedule roles", func(c *domain.VersionConfig) { c.Authz.InvokeScheduleRoles = []string{"role:worker"} }},
		{"cadence roles", func(c *domain.VersionConfig) { c.Authz.InvokeCadenceRoles = []string{"role:cadence"} }},
		{"secrets", func(c *domain.VersionConfig) { c.Secrets = append(c.Secrets, "API_KEY") }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := fx.newStore(fx.draft)
			published := false
			store.PublishVersionFn = func(context.Context, persistence.Publication) error {
				published = true
				return nil
			}
			s := newControlServer(store, &testutil.FakeMessaging{})
			cfg := signedConfig()
			tt.change(&cfg)
			w := publishWith(t, s, tenant, namespace, function, header, cfg)
			if w.Code != http.StatusBadRequest || published {
				t.Fatalf("a publish with another %s and the signature of the first answered %d (published=%v): %s", tt.name, w.Code, published, w.Body.String())
			}
			if code := parseErrorCode(t, w.Body.Bytes()); code != cserrors.CSSignatureInvalid {
				t.Fatalf("code %s, want %s", code, cserrors.CSSignatureInvalid)
			}
		})
	}

	// The capabilities are the manifest's: a publish that leaves them out
	// is stored and signed as one that names them.
	for name, change := range map[string]func(*domain.VersionConfig){
		"the signed configuration":          func(*domain.VersionConfig) {},
		"capabilities left to the manifest": func(c *domain.VersionConfig) { c.Capabilities = nil },
	} {
		t.Run(name, func(t *testing.T) {
			store := fx.newStore(fx.draft)
			var stored domain.Version
			store.PublishVersionFn = func(_ context.Context, pub persistence.Publication) error {
				stored = pub.Version
				return nil
			}
			s := newControlServer(store, &testutil.FakeMessaging{})
			cfg := signedConfig()
			change(&cfg)
			if w := publishWith(t, s, tenant, namespace, function, header, cfg); w.Code != http.StatusCreated {
				t.Fatalf("the signed publish answered %d: %s", w.Code, w.Body.String())
			}
			if stored.Signature == nil || stored.Signature.KID != fx.keyRec.KID {
				t.Fatalf("stored signature %+v", stored.Signature)
			}
		})
	}

	// Capabilities that are not the manifest's are refused for that field,
	// before the signature is looked at.
	t.Run("other capabilities", func(t *testing.T) {
		store := fx.newStore(fx.draft)
		published := false
		store.PublishVersionFn = func(context.Context, persistence.Publication) error {
			published = true
			return nil
		}
		s := newControlServer(store, &testutil.FakeMessaging{})
		cfg := signedConfig()
		cfg.Capabilities["http"] = map[string]any{"allow_hosts": []any{"example.com", "other.example"}, "timeout_ms": 1000}
		w := publishWith(t, s, tenant, namespace, function, header, cfg)
		if w.Code != http.StatusBadRequest || published {
			t.Fatalf("a publish with other capabilities answered %d (published=%v): %s", w.Code, published, w.Body.String())
		}
		var env struct {
			Error struct {
				Code    cserrors.Code `json:"code"`
				Details []struct {
					Field string `json:"field"`
				} `json:"details"`
			} `json:"error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || env.Error.Code != cserrors.CSValidationFailed ||
			len(env.Error.Details) != 1 || env.Error.Details[0].Field != "config.capabilities" {
			t.Fatalf("the refusal %s, want CS_VALIDATION_FAILED for config.capabilities", w.Body.String())
		}
	})
}

// A publish is signed with the active key of the tenant, and the header names
// it. A key that a rotation replaced keeps verifying the versions it signed,
// but signs no new ones.
func TestPublishSignatureNamesTheActiveKey(t *testing.T) {
	tenant, namespace, function := "t_abc123", "ns1", "fn1"
	fx := newSignatureFixture(t, tenant, namespace, function)
	retired := signing.Generate()
	retiredSig := signing.Sign(signedPayload(t, "kid_retired1", fx.bundleSHA, tenant, namespace, function, manifestConfig()), retired.Private)
	tests := []struct {
		name   string
		header string
	}{
		{"a key a rotation replaced", signing.Header("kid_retired1", retiredSig)},
		{"the signature of the active key under another id", signing.Header("kid_retired1", fx.signature)},
		{"no key id", fx.signatureB[len(fx.keyRec.KID)+1:]},
		{"an empty key id", ":" + fx.signatureB[len(fx.keyRec.KID)+1:]},
		{"a key id that cannot be one", "kid/../x:" + fx.signatureB[len(fx.keyRec.KID)+1:]},
		{"a signature that is not base64", fx.keyRec.KID + ":not!base64@@"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newControlServer(fx.newStore(fx.draft), &testutil.FakeMessaging{})
			w := httptest.NewRecorder()
			req := controlRequest(http.MethodPost, "/publish", `{"draft_id":"drf_1"}`, map[string]string{
				"tenant": tenant, "namespace": namespace, "name": function,
			}, principalWith(tenant, "cs:function:publish"))
			req.Header.Set(SignatureHeader, tt.header)
			s.publishVersion(w, req)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("X-CS-Signature %q answered %d: %s", tt.header, w.Code, w.Body.String())
			}
			if code := parseErrorCode(t, w.Body.Bytes()); code != cserrors.CSSignatureInvalid {
				t.Fatalf("code %s, want %s", code, cserrors.CSSignatureInvalid)
			}
		})
	}
}
