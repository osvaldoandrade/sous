package control

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// egressTestServer wires the cs-control egress routes against the storage
// driver. It mirrors lifecycleHarness so the handler
// behaviour rides on the actual persistence path rather than a stub.
func egressTestServer(t *testing.T) (*httptest.Server, *cefasdb.Store) {
	t.Helper()
	store := newStorage(t)

	s := &server{
		store:  store,
		broker: &testutil.FakeMessaging{},
		logger: observability.NewLoggerWithWriter("egress-test", io.Discard),
	}

	r := chi.NewRouter()
	r.Use(observability.RequestIDMiddleware)
	r.Group(func(pr chi.Router) {
		pr.Use(func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				// The caller is an admin of the tenant named in the URL
				// (/v1/tenants/{tenant}/...): a principal without a tenant
				// is refused for every tenant.
				tenant := ""
				if parts := strings.Split(req.URL.Path, "/"); len(parts) > 3 {
					tenant = parts[3]
				}
				p := authz.Principal{Sub: "u_test", Tenant: tenant, Roles: []string{"role:admin"}}
				h.ServeHTTP(w, req.WithContext(authz.WithPrincipal(req.Context(), p)))
			})
		})
		s.egressRoutes(pr)
	})

	ts := httptest.NewServer(r)
	t.Cleanup(ts.Close)
	return ts, store
}

func egressDo(t *testing.T, method, url string, body any) (int, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw
}

// What the GET answers is the policy that applies to the tenant's functions.
// A tenant without a policy of its own has none restricting them: the invoker
// runs its functions without a tenant matcher, so they reach every host their
// manifests allow (beyond the block of private addresses). The answer says
// so, and says that the tenant configured nothing, instead of claiming a deny
// that is not applied.
func TestTheEgressPolicyOfATenantWithoutOneSaysWhatApplies(t *testing.T) {
	ts, _ := egressTestServer(t)

	status, body := egressDo(t, http.MethodGet, ts.URL+"/v1/tenants/t_abc123/egress-policy", nil)
	if status != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", status, body)
	}
	var got struct {
		domain.EgressPolicy
		Configured *bool `json:"configured"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode: %v body=%s", err, body)
	}
	if got.Configured == nil || *got.Configured {
		t.Errorf("the answer must say that the tenant configured no policy: %s", body)
	}
	matcher, err := egress.Compile(egress.Policy{AllowedHosts: got.AllowedHosts, AllowedCIDRs: got.AllowedCIDRs, DeniedHosts: got.DeniedHosts, DefaultDeny: got.DefaultDeny})
	if err != nil {
		t.Fatalf("the answer is not a policy: %v: %s", err, body)
	}
	if !matcher.Allowed("api.partner.com") {
		t.Fatalf("the answer denies a host that the tenant's functions may reach: %s", body)
	}
}

func TestEgressPolicyPutThenGetRoundTrips(t *testing.T) {
	ts, _ := egressTestServer(t)

	policy := domain.EgressPolicy{
		AllowedHosts: []string{"*.example.com", "api.partner.net"},
		AllowedCIDRs: []string{"203.0.113.0/24"},
		DeniedHosts:  []string{"abuse.example.com"},
		DefaultDeny:  true,
	}
	status, body := egressDo(t, http.MethodPut, ts.URL+"/v1/tenants/t_abc123/egress-policy", policy)
	if status != http.StatusOK {
		t.Fatalf("PUT status=%d body=%s", status, body)
	}
	var stored domain.EgressPolicy
	if err := json.Unmarshal(body, &stored); err != nil {
		t.Fatalf("decode put: %v body=%s", err, body)
	}
	if stored.UpdatedAtMS == 0 {
		t.Fatal("expected UpdatedAtMS to be server-stamped")
	}
	if len(stored.AllowedHosts) != 2 || stored.AllowedHosts[0] != "*.example.com" {
		t.Fatalf("allowed_hosts not persisted: %+v", stored)
	}

	status, body = egressDo(t, http.MethodGet, ts.URL+"/v1/tenants/t_abc123/egress-policy", nil)
	if status != http.StatusOK {
		t.Fatalf("GET status=%d body=%s", status, body)
	}
	var got domain.EgressPolicy
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode get: %v body=%s", err, body)
	}
	if !got.DefaultDeny || len(got.AllowedHosts) != 2 {
		t.Fatalf("round trip mismatch: %+v", got)
	}
	if got.UpdatedAtMS != stored.UpdatedAtMS {
		t.Fatalf("UpdatedAtMS mismatch: put=%d get=%d", stored.UpdatedAtMS, got.UpdatedAtMS)
	}
}

func TestEgressPolicyPutRejectsInvalidPolicy(t *testing.T) {
	ts, _ := egressTestServer(t)

	cases := []struct {
		name   string
		policy domain.EgressPolicy
	}{
		{"bad CIDR", domain.EgressPolicy{AllowedCIDRs: []string{"not-a-cidr"}}},
		{"empty host", domain.EgressPolicy{AllowedHosts: []string{""}}},
		{"overlap", domain.EgressPolicy{AllowedHosts: []string{"x.test"}, DeniedHosts: []string{"x.test"}}},
		{"wildcard mid-label", domain.EgressPolicy{AllowedHosts: []string{"foo.*.test"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, body := egressDo(t, http.MethodPut, ts.URL+"/v1/tenants/t_abc123/egress-policy", tc.policy)
			if status != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d body=%s", status, body)
			}
			var env httpx.ErrorEnvelope
			if err := json.Unmarshal(body, &env); err != nil {
				t.Fatalf("decode err: %v", err)
			}
			if env.Error.Code != cserrors.CSValidationFailed {
				t.Fatalf("expected CSValidationFailed, got %s", env.Error.Code)
			}
		})
	}
}

func TestEgressPolicyPutRejectsInvalidJSON(t *testing.T) {
	ts, _ := egressTestServer(t)
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/tenants/t_abc123/egress-policy", strings.NewReader("{not json"))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", resp.StatusCode)
	}
}

func TestEgressPolicyRejectsInvalidTenant(t *testing.T) {
	ts, _ := egressTestServer(t)

	status, body := egressDo(t, http.MethodGet, ts.URL+"/v1/tenants/INVALID/egress-policy", nil)
	if status != http.StatusBadRequest {
		t.Fatalf("expected 400 on bad tenant, got %d body=%s", status, body)
	}
	var env httpx.ErrorEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("decode env: %v", err)
	}
	if env.Error.Code != cserrors.CSValidationName {
		t.Fatalf("expected CSValidationName got %s", env.Error.Code)
	}
}

func TestEgressPolicyPutClearsClientUpdatedAt(t *testing.T) {
	ts, _ := egressTestServer(t)

	// Caller tries to lie about UpdatedAtMS; server must overwrite.
	policy := domain.EgressPolicy{
		AllowedHosts: []string{"good.example.com"},
		DefaultDeny:  true,
		UpdatedAtMS:  1,
	}
	status, body := egressDo(t, http.MethodPut, ts.URL+"/v1/tenants/t_abc123/egress-policy", policy)
	if status != http.StatusOK {
		t.Fatalf("PUT status=%d body=%s", status, body)
	}
	var got domain.EgressPolicy
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.UpdatedAtMS == 1 {
		t.Fatal("server must overwrite client-supplied UpdatedAtMS")
	}
}

// The answer of the GET can be changed and put back: the server decides
// configured, as it decides updated_at_ms.
func TestTheEgressAnswerCanBePutBack(t *testing.T) {
	ts, _ := egressTestServer(t)
	url := ts.URL + "/v1/tenants/t_abc123/egress-policy"
	_, body := egressDo(t, http.MethodGet, url, nil)
	var answer map[string]any
	if err := json.Unmarshal(body, &answer); err != nil {
		t.Fatalf("decode: %v body=%s", err, body)
	}
	answer["default_deny"] = true
	answer["allowed_hosts"] = []string{"api.partner.com"}
	if status, body := egressDo(t, http.MethodPut, url, answer); status != http.StatusOK || !strings.Contains(string(body), `"configured":true`) {
		t.Fatalf("PUT of the changed answer = %d %s", status, body)
	}
	_, body = egressDo(t, http.MethodGet, url, nil)
	if !strings.Contains(string(body), `"configured":true`) || !strings.Contains(string(body), `"default_deny":true`) {
		t.Fatalf("GET after the PUT = %s", body)
	}
}
