package signing

import (
	"context"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// revoker keeps keys by id and revokes them as the storage does.
type revoker map[string]domain.SigningKey

func (r revoker) RevokeSigningKey(_ context.Context, _, kid string, atMS int64) (domain.SigningKey, error) {
	key, ok := r[kid]
	if !ok {
		return key, domain.NotFound("signing key")
	}
	if !key.Revoked() {
		key.RevokedAtMS = atMS
		r[kid] = key
	}
	return key, nil
}

func revokingService(r revoker, tr *trail, at int64) *Service {
	return New(keys{}, tr, Options{NewKID: func() string { return "kid_1" }, Now: func() time.Time { return time.UnixMilli(at) }, Revoker: r})
}

// A revocation marks the key and is audited once; revoking it again keeps
// the first time and records nothing.
func TestRevokeMarksTheKeyAndAuditsTheFirstRevocation(t *testing.T) {
	r, tr := revoker{"kid_1": {KID: "kid_1"}}, &trail{}
	key, err := revokingService(r, tr, 5).Revoke(t.Context(), "acme", "kid_1")
	if err != nil || key.RevokedAtMS != 5 {
		t.Fatalf("Revoke = %+v, %v", key, err)
	}
	if len(tr.changes) != 1 || tr.changes[0].Action != "tenant.signing_key.revoke" || tr.changes[0].Resource != "tenant://acme/signing-keys/kid_1" || tr.changes[0].Tenant != "acme" {
		t.Fatalf("audited %+v", tr.changes)
	}
	again, err := revokingService(r, tr, 9).Revoke(t.Context(), "acme", "kid_1")
	if err != nil || again.RevokedAtMS != 5 || len(tr.changes) != 1 {
		t.Fatalf("a second Revoke = %+v, %v, audited %d", again, err, len(tr.changes))
	}
}

// What cannot be revoked is refused with the code of its fault.
func TestRevokeRefusals(t *testing.T) {
	for name, c := range map[string]struct {
		tenant, kid string
		svc         *Service
		code        cserrors.Code
	}{
		"an invalid tenant":       {"Acme!", "kid_1", revokingService(revoker{}, &trail{}, 5), cserrors.CSValidationName},
		"an invalid key id":       {"acme", "kid/1", revokingService(revoker{}, &trail{}, 5), cserrors.CSValidationFailed},
		"a key the tenant lacks":  {"acme", "kid_2", revokingService(revoker{}, &trail{}, 5), cserrors.CSNotFound},
		"a storage that does not": {"acme", "kid_1", New(keys{}, nil, Options{NewKID: func() string { return "" }}), cserrors.CSInternal},
	} {
		if _, err := c.svc.Revoke(t.Context(), c.tenant, c.kid); code(err) != c.code {
			t.Errorf("%s: Revoke = %v, want %s", name, err, c.code)
		}
	}
}
