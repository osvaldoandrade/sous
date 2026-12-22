package cefasdb

import (
	"context"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// A revoked key stays revoked, in the history and in the active slot, from
// its first revocation on, and a rotation does not undo it.
func testSigningKeyRevocation(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	check(t, a.PutSigningKey(ctx, tenant, domain.SigningKey{KID: "k1", PublicKey: []byte{1}}))
	check(t, a.PutSigningKey(ctx, tenant, domain.SigningKey{KID: "k2", PublicKey: []byte{2}}))

	if got := must(a.RevokeSigningKey(ctx, tenant, "k1", 5)); got.KID != "k1" || got.RevokedAtMS != 5 {
		t.Fatalf("revoke k1 = %+v", got)
	}
	if got := must(a.RevokeSigningKey(ctx, tenant, "k1", 9)); got.RevokedAtMS != 5 {
		t.Fatalf("a second revocation of k1 = %+v, want the time of the first", got)
	}
	if got := must(b.GetSigningKeyByKID(ctx, tenant, "k1")); got.RevokedAtMS != 5 || got.PublicKey[0] != 1 {
		t.Fatalf("k1 in the history = %+v", got)
	}
	if got := must(b.GetSigningKey(ctx, tenant)); got.KID != "k2" || got.Revoked() {
		t.Fatalf("the active key = %+v, want k2 not revoked", got)
	}

	if got := must(a.RevokeSigningKey(ctx, tenant, "k2", 7)); got.RevokedAtMS != 7 {
		t.Fatalf("revoke the active k2 = %+v", got)
	}
	for _, got := range []domain.SigningKey{must(b.GetSigningKey(ctx, tenant)), must(b.GetSigningKeyByKID(ctx, tenant, "k2"))} {
		if got.KID != "k2" || got.RevokedAtMS != 7 {
			t.Fatalf("k2 = %+v, want revoked at 7", got)
		}
	}

	check(t, a.PutSigningKey(ctx, tenant, domain.SigningKey{KID: "k3", PublicKey: []byte{3}}))
	if got := must(b.GetSigningKeyByKID(ctx, tenant, "k2")); got.RevokedAtMS != 7 {
		t.Fatalf("k2 after a rotation = %+v, want still revoked", got)
	}
	if got := must(b.GetSigningKey(ctx, tenant)); got.KID != "k3" || got.Revoked() {
		t.Fatalf("the active key = %+v, want k3", got)
	}
	_, err := a.RevokeSigningKey(ctx, tenant, "k9", 1)
	wantNotFound(t, err)
	_, err = a.RevokeSigningKey(ctx, newTenant(), "k1", 1)
	wantNotFound(t, err)
}
