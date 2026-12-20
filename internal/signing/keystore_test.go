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

type keyHistory map[string]api.TenantSigningKey

func (h keyHistory) GetSigningKeyByKID(_ context.Context, _, kid string) (api.TenantSigningKey, error) {
	if kid == "down" {
		return api.TenantSigningKey{}, cserrors.New(cserrors.CSStorageUnavailable, "down")
	}
	key, ok := h[kid]
	if !ok {
		return api.TenantSigningKey{}, persistence.NotFound("signing key")
	}
	return key, nil
}

// A key is found by its id whether it is active or a rotation replaced it; a
// key the tenant never had is reported with the code the caller picks.
func TestLoadTenantKey(t *testing.T) {
	history := keyHistory{"k1": {KID: "k1"}, "k2": {KID: "k2"}}
	tests := []struct {
		kid      string
		wantKID  string
		wantCode cserrors.Code
	}{
		{kid: "k1", wantKID: "k1"},
		{kid: "k2", wantKID: "k2"},
		{kid: "k3", wantCode: cserrors.CSSignatureInvalid},
		{kid: "down", wantCode: cserrors.CSStorageUnavailable},
	}
	for _, tt := range tests {
		key, err := LoadTenantKey(context.Background(), history, "acme", tt.kid, cserrors.CSSignatureInvalid)
		var cserr *cserrors.CSError
		switch {
		case tt.wantCode == "" && (err != nil || key.KID != tt.wantKID):
			t.Errorf("%s: key %+v, err %v", tt.kid, key, err)
		case tt.wantCode != "" && (!errors.As(err, &cserr) || cserr.Code != tt.wantCode):
			t.Errorf("%s: err %v, want %s", tt.kid, err, tt.wantCode)
		}
	}
}
