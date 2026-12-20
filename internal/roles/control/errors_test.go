package control

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/authz"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// serveAsAdmin sends a request with a token of an administrator of t_abc123
// through the router of a control plane on store.
func serveAsAdmin(store persistence.Provider, method, path, body string) *httptest.ResponseRecorder {
	s := newControlServer(store, &testutil.FakeMessaging{})
	admin := authz.Principal{Sub: "u1", Tenant: "t_abc123", Roles: []string{"role:admin"}}
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer t")
	rec := httptest.NewRecorder()
	s.router(oneToken{token: "t", principal: admin}).ServeHTTP(rec, req)
	return rec
}

// What the client got wrong is answered as such; what failed in the server is
// a 500 that does not tell the client its cause.
func TestErrorsReachTheClientWithTheirMeaning(t *testing.T) {
	const fn = "/v1/tenants/t_abc123/namespaces/ns1/functions/fn1"
	fault := errors.New("dial tcp 10.9.8.7:7000: i/o timeout")
	for _, c := range []struct {
		name         string
		store        *testutil.FakePersistence
		method, path string
		body         string
		status       int
		code         cserrors.Code
	}{
		{
			name:   "a body with an unknown field",
			store:  &testutil.FakePersistence{},
			method: http.MethodPost, path: "/v1/tenants/t_abc123/namespaces/ns1/functions", body: `{"name":"fn1","colour":"red"}`,
			status: http.StatusBadRequest, code: cserrors.CSValidationFailed,
		},
		{
			name:   "the SBOM of a version that does not exist",
			store:  &testutil.FakePersistence{},
			method: http.MethodGet, path: fn + "/versions/9/sbom",
			status: http.StatusNotFound, code: cserrors.CSNotFound,
		},
		{
			name: "an alias for a version that does not exist",
			store: &testutil.FakePersistence{GetVersionFn: func(context.Context, string, string, string, int64) (api.VersionRecord, error) {
				return api.VersionRecord{}, persistence.NotFound("version")
			}},
			method: http.MethodPut, path: fn + "/aliases/prod", body: `{"version":9}`,
			status: http.StatusNotFound, code: cserrors.CSNotFound,
		},
		{
			name: "an activation that does not exist",
			store: &testutil.FakePersistence{GetActivationFn: func(context.Context, string, string) (api.ActivationRecord, error) {
				return api.ActivationRecord{}, persistence.NotFound("activation")
			}},
			method: http.MethodGet, path: "/v1/tenants/t_abc123/activations/a1",
			status: http.StatusNotFound, code: cserrors.CSNotFound,
		},
		{
			name: "a storage failure without a code",
			store: &testutil.FakePersistence{GetActivationFn: func(context.Context, string, string) (api.ActivationRecord, error) {
				return api.ActivationRecord{}, fault
			}},
			method: http.MethodGet, path: "/v1/tenants/t_abc123/activations/a1",
			status: http.StatusInternalServerError, code: cserrors.CSInternal,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			rec := serveAsAdmin(c.store, c.method, c.path, c.body)
			if rec.Code != c.status || parseErrorCode(t, rec.Body.Bytes()) != c.code {
				t.Fatalf("%s %s = %d %s, want %d %s", c.method, c.path, rec.Code, rec.Body, c.status, c.code)
			}
			if strings.Contains(rec.Body.String(), "10.9.8.7") {
				t.Fatalf("the answer carries the internal cause: %s", rec.Body)
			}
		})
	}
}
