package signing

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

type keyReader func() (api.TenantSigningKey, error)

func (r keyReader) GetSigningKey(context.Context, string) (api.TenantSigningKey, error) { return r() }

// "The tenant has no key" and "the key could not be read" need different
// answers: the second one passes, and a publisher should retry.
func TestLoadActiveTenantKey(t *testing.T) {
	load := func(key api.TenantSigningKey, err error) (api.TenantSigningKey, cserrors.Code) {
		got, err := LoadActiveTenantKey(context.Background(), keyReader(func() (api.TenantSigningKey, error) { return key, err }), "acme", cserrors.CSSignatureKeyNotFound)
		var cserr *cserrors.CSError
		if err != nil && !errors.As(err, &cserr) {
			t.Fatal(err)
		}
		if cserr == nil {
			return got, ""
		}
		return got, cserr.Code
	}
	if key, code := load(api.TenantSigningKey{KID: "k1"}, nil); key.KID != "k1" || code != "" {
		t.Errorf("key = %+v, code = %s", key, code)
	}
	if _, code := load(api.TenantSigningKey{}, persistence.NotFound("signing key")); code != cserrors.CSSignatureKeyNotFound {
		t.Errorf("missing key: %s", code)
	}
	if _, code := load(api.TenantSigningKey{}, cserrors.New(cserrors.CSStorageUnavailable, "down")); code != cserrors.CSStorageUnavailable {
		t.Errorf("storage down: %s", code)
	}
}
