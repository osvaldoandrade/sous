package invoker

// E5.02 invoker-side signature verification tests.

import (
	"context"
	stderrors "errors"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/signing"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

type signedVersionFixture struct {
	tenant    string
	namespace string
	function  string
	bundle    []byte
	sha       string
	keyPair   signing.KeyPair
	keyRec    api.TenantSigningKey
	signature *api.BundleSignature
	// config is the configuration the version was signed with, and the one
	// the store returns for it.
	config api.VersionConfig
	// history holds the earlier keys of the tenant, which a rotation
	// replaced.
	history []api.TenantSigningKey
}

func newSignedVersionFixture(t *testing.T) signedVersionFixture {
	t.Helper()
	tenant, namespace, function := "t_abc123", "ns1", "fn1"
	b, sha := buildInvokerBundle(t)
	cfg := api.VersionConfig{TimeoutMS: 300, MaxConcurrency: 1}
	pair := signing.Generate()
	keyRec := api.TenantSigningKey{
		KID:         "kid_inv0001",
		Algorithm:   signing.Algorithm,
		PublicKey:   pair.Public,
		CreatedAtMS: time.Now().UnixMilli(),
	}
	payload, err := signing.VersionPayload(keyRec.KID, sha, tenant, namespace, function, cfg)
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	sig := signing.Sign(payload, pair.Private)
	return signedVersionFixture{
		tenant:    tenant,
		namespace: namespace,
		function:  function,
		bundle:    b,
		sha:       sha,
		keyPair:   pair,
		keyRec:    keyRec,
		config:    cfg,
		signature: &api.BundleSignature{
			KID:       keyRec.KID,
			Algorithm: signing.Algorithm,
			Sig:       sig,
			SignedAt:  time.Now().UnixMilli(),
		},
	}
}

func (f signedVersionFixture) newStore(t *testing.T, persistedBundle []byte) *testutil.FakePersistence {
	t.Helper()
	return &testutil.FakePersistence{
		GetSigningKeyFn: func(_ context.Context, tenant string) (api.TenantSigningKey, error) {
			if tenant == f.tenant {
				return f.keyRec, nil
			}
			return api.TenantSigningKey{}, persistence.NotFound("signing key")
		},
		GetSigningKeyByKIDFn: func(_ context.Context, tenant, kid string) (api.TenantSigningKey, error) {
			for _, key := range append([]api.TenantSigningKey{f.keyRec}, f.history...) {
				if tenant == f.tenant && key.KID == kid {
					return key, nil
				}
			}
			return api.TenantSigningKey{}, persistence.NotFound("signing key")
		},
		IsActivationTerminalFn: func(context.Context, string, string) (bool, api.ActivationRecord, error) {
			return false, api.ActivationRecord{}, nil
		},
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) {
			return 7, nil
		},
		GetVersionFn: func(context.Context, string, string, string, int64) (api.VersionRecord, error) {
			return api.VersionRecord{
				SHA256:    f.sha,
				Config:    f.config,
				Signature: f.signature,
			}, nil
		},
		GetBundleFn:          func(context.Context, string, string, string, string) ([]byte, error) { return persistedBundle, nil },
		StartActivationFn:    func(context.Context, api.ActivationRecord, time.Duration) (bool, error) { return true, nil },
		CompleteActivationFn: func(context.Context, api.ActivationRecord, time.Duration) (bool, error) { return true, nil },
	}
}

func TestInvokerVerifyValidSignatureAllowsExecution(t *testing.T) {
	fx := newSignedVersionFixture(t)
	store := fx.newStore(t, fx.bundle)
	i := newTestInvoker(store, &testutil.FakeMessaging{})

	err := i.handleInvocation(context.Background(), messaging.Envelope{}, api.InvocationRequest{
		ActivationID: "act_ok",
		RequestID:    "req_ok",
		Tenant:       fx.tenant,
		Namespace:    fx.namespace,
		Ref:          api.FunctionRef{Function: fx.function, Alias: "prod"},
		DeadlineMS:   time.Now().Add(time.Second).UnixMilli(),
	})
	if err != nil {
		t.Fatalf("valid signature should not have failed: %v", err)
	}
}

func TestInvokerTamperedBundleIsRejected(t *testing.T) {
	fx := newSignedVersionFixture(t)
	tampered := append([]byte(nil), fx.bundle...)
	if len(tampered) == 0 {
		t.Fatal("empty bundle")
	}
	tampered[0] ^= 0x55
	store := fx.newStore(t, tampered)
	i := newTestInvoker(store, &testutil.FakeMessaging{})

	err := i.handleInvocation(context.Background(), messaging.Envelope{}, api.InvocationRequest{
		ActivationID: "act_bad",
		RequestID:    "req_bad",
		Tenant:       fx.tenant,
		Namespace:    fx.namespace,
		Ref:          api.FunctionRef{Function: fx.function, Alias: "prod"},
		DeadlineMS:   time.Now().Add(time.Second).UnixMilli(),
	})
	if err == nil {
		t.Fatal("tampered bundle should have been rejected")
	}
	if !strings.Contains(err.Error(), "sha mismatch") && !isSignatureErr(err) {
		t.Fatalf("expected sha or signature failure, got %v", err)
	}
}

// A signature whose key the tenant does not have, the active one or one a
// rotation replaced, does not verify.
func TestInvokerRejectsASignatureOfAnUnknownKey(t *testing.T) {
	fx := newSignedVersionFixture(t)
	rotated := signing.Generate()
	fx.keyRec = api.TenantSigningKey{
		KID:         "kid_rotated_1",
		Algorithm:   signing.Algorithm,
		PublicKey:   rotated.Public,
		CreatedAtMS: time.Now().UnixMilli(),
	}

	store := fx.newStore(t, fx.bundle)
	i := newTestInvoker(store, &testutil.FakeMessaging{})

	err := i.handleInvocation(context.Background(), messaging.Envelope{}, api.InvocationRequest{
		ActivationID: "act_rot",
		RequestID:    "req_rot",
		Tenant:       fx.tenant,
		Namespace:    fx.namespace,
		Ref:          api.FunctionRef{Function: fx.function, Alias: "prod"},
		DeadlineMS:   time.Now().Add(time.Second).UnixMilli(),
	})
	if err == nil {
		t.Fatal("a signature of an unknown key was accepted")
	}
	if !isSignatureErr(err) {
		t.Fatalf("expected CSSignatureInvalid, got %v", err)
	}
}

func TestInvokerLegacyVersionWithoutSignatureExecutes(t *testing.T) {
	fx := newSignedVersionFixture(t)
	store := fx.newStore(t, fx.bundle)
	store.GetVersionFn = func(context.Context, string, string, string, int64) (api.VersionRecord, error) {
		return api.VersionRecord{
			SHA256: fx.sha,
			Config: api.VersionConfig{TimeoutMS: 300, MaxConcurrency: 1},
		}, nil
	}
	store.GetBundleFn = func(context.Context, string, string, string, string) ([]byte, error) { return fx.bundle, nil }
	i := newTestInvoker(store, &testutil.FakeMessaging{})
	err := i.handleInvocation(context.Background(), messaging.Envelope{}, api.InvocationRequest{
		ActivationID: "act_legacy",
		RequestID:    "req_legacy",
		Tenant:       fx.tenant,
		Namespace:    fx.namespace,
		Ref:          api.FunctionRef{Function: fx.function, Alias: "prod"},
		DeadlineMS:   time.Now().Add(time.Second).UnixMilli(),
	})
	if err != nil {
		t.Fatalf("legacy unsigned version should execute, got %v", err)
	}
}

func isSignatureErr(err error) bool {
	var cs *cserrors.CSError
	if stderrors.As(err, &cs) {
		return cs.Code == cserrors.CSSignatureInvalid
	}
	return false
}

func invokeSigned(t *testing.T, fx signedVersionFixture) error {
	t.Helper()
	i := newTestInvoker(fx.newStore(t, fx.bundle), &testutil.FakeMessaging{})
	return i.handleInvocation(context.Background(), messaging.Envelope{}, api.InvocationRequest{
		ActivationID: "act_" + t.Name(),
		RequestID:    "req_" + t.Name(),
		Tenant:       fx.tenant,
		Namespace:    fx.namespace,
		Ref:          api.FunctionRef{Function: fx.function, Alias: "prod"},
		DeadlineMS:   time.Now().Add(time.Second).UnixMilli(),
	})
}

// A rotation replaces the active key of the tenant; the versions signed with
// the key it replaced keep running.
func TestInvokerVerifiesVersionsSignedWithARotatedKey(t *testing.T) {
	fx := newSignedVersionFixture(t)
	fx.history = []api.TenantSigningKey{fx.keyRec}
	fx.keyRec = api.TenantSigningKey{
		KID:         "kid_rotated_2",
		Algorithm:   signing.Algorithm,
		PublicKey:   signing.Generate().Public,
		CreatedAtMS: time.Now().UnixMilli(),
	}
	if err := invokeSigned(t, fx); err != nil {
		t.Fatalf("a version signed with the key before the rotation did not run: %v", err)
	}
}

// The signature covers the configuration of the version: a stored
// configuration other than the signed one does not run.
func TestInvokerRejectsAConfigurationThatWasNotSigned(t *testing.T) {
	tests := []struct {
		name   string
		change func(*api.VersionConfig)
	}{
		{"max concurrency", func(c *api.VersionConfig) { c.MaxConcurrency = 5 }},
		{"http roles", func(c *api.VersionConfig) { c.Authz.InvokeHTTPRoles = []string{"role:anyone"} }},
		{"env", func(c *api.VersionConfig) { c.Env = map[string]string{"MODE": "debug"} }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fx := newSignedVersionFixture(t)
			tt.change(&fx.config)
			if err := invokeSigned(t, fx); !isSignatureErr(err) {
				t.Fatalf("a version stored with another %s than it was signed with: %v, want %s", tt.name, err, cserrors.CSSignatureInvalid)
			}
		})
	}
}
