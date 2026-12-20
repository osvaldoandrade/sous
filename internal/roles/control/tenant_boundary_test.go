package control

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/osvaldoandrade/sous/internal/app/publish"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// A token whose identity provider returned no tenant used to pass the
// tenant check for every tenant. It must be refused, even with admin roles.
func TestAuthorizeRejectsPrincipalWithoutTenant(t *testing.T) {
	s := newControlServer(&testutil.FakePersistence{}, &testutil.FakeMessaging{})
	params := map[string]string{"tenant": "t_target", "namespace": "ns1", "name": "fn1"}

	w := httptest.NewRecorder()
	req := controlRequest(http.MethodGet, "/x", "", params, principalWith("", "role:admin"))
	if _, _, _, _, ok := s.authorize(w, req, "cs:function:read"); ok {
		t.Fatal("authorize accepted a principal without a tenant")
	}
	if w.Code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	if code := parseErrorCode(t, w.Body.Bytes()); code != cserrors.CSAuthzResourceMis {
		t.Fatalf("code=%s", code)
	}

	w = httptest.NewRecorder()
	req = controlRequest(http.MethodGet, "/x", "", params, principalWith("", "role:admin"))
	if _, ok := s.authorizeTenantOnly(w, req, "cs:tenant:signing-keys:read"); ok {
		t.Fatal("authorizeTenantOnly accepted a principal without a tenant")
	}
	if w.Code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}

	// The same admin, bound to the tenant in the URL, is accepted.
	w = httptest.NewRecorder()
	req = controlRequest(http.MethodGet, "/x", "", params, principalWith("t_target", "role:admin"))
	if _, _, _, _, ok := s.authorize(w, req, "cs:function:read"); !ok {
		t.Fatalf("authorize refused the tenant's own admin: %s", w.Body.String())
	}
}

// Secret references are confined to the publishing tenant's subtree; a path
// that tries to leave it is refused at publish time.
func TestValidatePublishConfigRejectsEscapingSecretPaths(t *testing.T) {
	for _, ref := range []string{"K=../t_other/key", "K=a/../../b", "K=a//b", "=x"} {
		if err := publish.ValidateConfig(domain.VersionConfig{Secrets: []string{ref}}, secretRefs{}); err == nil {
			t.Errorf("secret reference %q must be rejected", ref)
		}
	}
	if err := publish.ValidateConfig(domain.VersionConfig{Secrets: []string{"STRIPE_KEY=payments/stripe#json-field:key", "PLAIN"}}, secretRefs{}); err != nil {
		t.Fatalf("valid secret references rejected: %v", err)
	}
}
