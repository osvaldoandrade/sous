package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// oneToken accepts a single token, as an identity provider would.
type oneToken struct {
	token     string
	principal authz.Principal
}

func (oneToken) Name() string { return "test" }

func (p oneToken) Introspect(_ context.Context, token string) (authz.Principal, error) {
	if token != p.token {
		return authz.Principal{}, cserrors.New(cserrors.CSAuthnInvalidToken, "token signature is not valid")
	}
	return p.principal, nil
}

func authTestServer(t *testing.T, provider authz.Provider) *httptest.Server {
	t.Helper()
	var cfg config.Config
	cfg.Plugins.AuthN.Driver = "tikti"
	cfg.Plugins.AuthN.Tikti.IssuerURL = " https://tikti.example.com/ "
	cfg.Plugins.AuthN.Tikti.Audience = "sous"
	s := &server{cfg: cfg}
	r := chi.NewRouter()
	r.Get("/v1/auth/provider", s.loginInfo)
	r.Group(func(pr chi.Router) {
		pr.Use(authz.AuthnMiddleware(provider))
		s.whoamiRoutes(pr)
	})
	ts := httptest.NewServer(r)
	t.Cleanup(ts.Close)
	return ts
}

func getJSON(t *testing.T, url, token string, out any) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		t.Fatalf("GET %s: %d with a body that is not JSON: %v", url, resp.StatusCode, err)
	}
	return resp.StatusCode
}

// A client learns where to log in before it has a token.
func TestLoginInfoNeedsNoTokenAndNamesTheConfiguredTikti(t *testing.T) {
	ts := authTestServer(t, oneToken{token: "good"})
	var info api.LoginInfo
	if status := getJSON(t, ts.URL+"/v1/auth/provider", "", &info); status != http.StatusOK {
		t.Fatalf("status %d", status)
	}
	want := api.LoginInfo{Provider: "tikti", Issuer: "https://tikti.example.com", TokenURL: "https://tikti.example.com/v1/oauth2/token", Audience: "sous"}
	if info != want {
		t.Fatalf("login info = %+v, want %+v", info, want)
	}
}

func TestWhoamiReportsHowTheTokenIsRead(t *testing.T) {
	principal := authz.Principal{Sub: "apikey:ak_1", Tenant: "acme-dev", Roles: []string{"cs:function:read"}, Exp: 1_900_000_000}
	ts := authTestServer(t, oneToken{token: "good", principal: principal})
	var who api.Whoami
	if status := getJSON(t, ts.URL+"/v1/auth/whoami", "good", &who); status != http.StatusOK {
		t.Fatalf("status %d", status)
	}
	if who.Sub != principal.Sub || who.Tenant != principal.Tenant || who.ExpiresAt != principal.Exp || len(who.Roles) != 1 || who.Roles[0] != "cs:function:read" {
		t.Fatalf("whoami = %+v, want %+v", who, principal)
	}

	for name, token := range map[string]string{"no token": "", "a token that is not accepted": "bad"} {
		var refusal struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if status := getJSON(t, ts.URL+"/v1/auth/whoami", token, &refusal); status != http.StatusUnauthorized || refusal.Error.Code == "" {
			t.Errorf("%s: status %d, code %q", name, status, refusal.Error.Code)
		}
	}
}

// A token without roles lists none, rather than null.
func TestWhoamiListsNoRolesAsAnEmptyList(t *testing.T) {
	ts := authTestServer(t, oneToken{token: "good", principal: authz.Principal{Sub: "u", Tenant: "acme-dev"}})
	var raw map[string]json.RawMessage
	if status := getJSON(t, ts.URL+"/v1/auth/whoami", "good", &raw); status != http.StatusOK || string(raw["roles"]) != "[]" {
		t.Fatalf("status %d, roles %s", status, raw["roles"])
	}
}
