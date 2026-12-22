package signing

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// keys keeps the active key of each tenant.
type keys map[string]domain.SigningKey

func (k keys) GetSigningKey(_ context.Context, tenant string) (domain.SigningKey, error) {
	key, ok := k[tenant]
	if !ok {
		return key, domain.NotFound("signing key")
	}
	return key, nil
}

func (k keys) PutSigningKey(_ context.Context, tenant string, key domain.SigningKey) error {
	k[tenant] = key
	return nil
}

type trail struct{ changes []audit.Change }

func (t *trail) Committed(_ context.Context, c audit.Change) { t.changes = append(t.changes, c) }

func code(err error) cserrors.Code {
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) {
		return csErr.Code
	}
	return ""
}

func newService(store keys, tr audit.Trail) *Service {
	return New(store, tr, Options{
		NewKID:   func() string { return "kid_1" },
		Now:      func() time.Time { return time.UnixMilli(5) },
		Generate: func() signing.KeyPair { return signing.KeyPair{Public: []byte("pub"), Private: []byte("priv")} },
	})
}

func TestRotateKeepsThePublicHalfAndReturnsThePrivateOnce(t *testing.T) {
	store, tr := keys{}, &trail{}
	rotated, err := newService(store, tr).Rotate(t.Context(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	want := domain.SigningKey{KID: "kid_1", Algorithm: signing.Algorithm, PublicKey: []byte("pub"), CreatedAtMS: 5}
	stored := store["acme"]
	if stored.KID != want.KID || stored.Algorithm != want.Algorithm || !bytes.Equal(stored.PublicKey, want.PublicKey) || stored.CreatedAtMS != want.CreatedAtMS {
		t.Fatalf("stored %+v, want %+v", stored, want)
	}
	if !bytes.Equal(rotated.PrivateKey, []byte("priv")) || rotated.Key.KID != "kid_1" {
		t.Fatalf("Rotate = %+v", rotated)
	}
	if len(tr.changes) != 1 || tr.changes[0].Resource != "tenant://acme/signing-keys/kid_1" || tr.changes[0].Detail["kid"] != "kid_1" {
		t.Fatalf("audited %+v", tr.changes)
	}
	for _, v := range tr.changes[0].Detail {
		if b, ok := v.([]byte); ok && bytes.Equal(b, []byte("priv")) {
			t.Fatal("the private key is in the audit log")
		}
	}
}

func TestActiveIsTheLatestRotation(t *testing.T) {
	store := keys{}
	svc := newService(store, nil)
	if _, err := svc.Active(t.Context(), "acme"); code(err) != cserrors.CSSignatureKeyNotFound {
		t.Fatalf("a tenant that never rotated = %v", err)
	}
	if _, err := svc.Rotate(t.Context(), "acme"); err != nil {
		t.Fatal(err)
	}
	if key, err := svc.Active(t.Context(), "acme"); err != nil || key.KID != "kid_1" {
		t.Fatalf("Active = %+v, %v", key, err)
	}
}

func TestAnInvalidTenantIsRefused(t *testing.T) {
	store := keys{}
	svc := newService(store, nil)
	if _, err := svc.Rotate(t.Context(), "INVALID"); code(err) != cserrors.CSValidationName {
		t.Fatalf("Rotate = %v", err)
	}
	if _, err := svc.Active(t.Context(), "INVALID"); code(err) != cserrors.CSValidationName {
		t.Fatalf("Active = %v", err)
	}
	if len(store) != 0 {
		t.Fatalf("stored %v", store)
	}
}

// By default the keys are Ed25519 pairs that verify what their private half
// signs.
func TestTheDefaultKeysSignAndVerify(t *testing.T) {
	store := keys{}
	rotated, err := New(store, nil, Options{NewKID: func() string { return "kid_2" }}).Rotate(t.Context(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("bundle")
	if !signing.Verify(payload, signing.Sign(payload, rotated.PrivateKey), store["acme"].PublicKey) {
		t.Fatal("the stored public key does not verify what the private key signs")
	}
}
