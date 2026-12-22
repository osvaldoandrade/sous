package cli

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

// fakeAPI is a control plane, a gateway and a Tikti in one server, that
// answers each route with what the test gave it and records the requests.
type fakeAPI struct {
	t      *testing.T
	srv    *httptest.Server
	mu     sync.Mutex
	routes map[string]answer
	seen   []seenRequest
	// apiKey is the only key the Tikti of fakeAPI exchanges.
	apiKey string
	// acceptedToken is the only token whoami accepts.
	acceptedToken string
}

// answer is what a route of fakeAPI answers.
type answer struct {
	status int
	body   string
	header map[string]string
	// times, when above 0, is how often the route answers so; then it
	// answers 404.
	times int
}

// seenRequest is a request fakeAPI got.
type seenRequest struct {
	Method, Path, Query, Body string
	Header                    http.Header
}

func newFakeAPI(t *testing.T) *fakeAPI {
	t.Helper()
	f := &fakeAPI{t: t, routes: map[string]answer{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

// on answers method path, the path escaped as sent, with status and body.
func (f *fakeAPI) on(method, path string, status int, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[method+" "+path] = answer{status: status, body: body}
}

// onJSON answers method path with status and v in JSON.
func (f *fakeAPI) onJSON(method, path string, status int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		f.t.Fatal(err)
	}
	f.on(method, path, status, string(raw))
}

func (f *fakeAPI) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.seen = append(f.seen, seenRequest{Method: r.Method, Path: r.URL.EscapedPath(), Query: r.URL.RawQuery, Body: string(body), Header: r.Header.Clone()})
	key := r.Method + " " + r.URL.EscapedPath()
	a, ok := f.routes[key]
	if ok && a.times > 0 {
		a.times--
		if a.times == 0 {
			delete(f.routes, key)
		} else {
			f.routes[key] = a
		}
	}
	apiKey, accepted := f.apiKey, f.acceptedToken
	f.mu.Unlock()
	if ok && key == "GET /v1/auth/whoami" && accepted != "" && r.Header.Get("Authorization") != "Bearer "+accepted {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":{"code":"CS_AUTHN_INVALID_TOKEN","message":"invalid token"}}`)
		return
	}
	if ok && key == "POST /v1/oauth2/token" && apiKey != "" && !strings.Contains(string(body), "client_secret="+apiKey) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"invalid_client","error_description":"unknown key"}`)
		return
	}
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprintf(w, `{"error":{"code":"CS_NOT_FOUND","message":"no route %s","request_id":"req_404"}}`, key)
		return
	}
	for k, v := range a.header {
		w.Header().Set(k, v)
	}
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(a.status)
	_, _ = io.WriteString(w, a.body)
}

// requests returns the requests to method path.
func (f *fakeAPI) requests(method, path string) []seenRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []seenRequest
	for _, r := range f.seen {
		if r.Method == method && r.Path == path {
			out = append(out, r)
		}
	}
	return out
}

// only returns the one request to method path, and fails the test when
// there is not exactly one.
func (f *fakeAPI) only(method, path string) seenRequest {
	f.t.Helper()
	got := f.requests(method, path)
	if len(got) != 1 {
		f.mu.Lock()
		defer f.mu.Unlock()
		var all []string
		for _, r := range f.seen {
			all = append(all, r.Method+" "+r.Path)
		}
		f.t.Fatalf("%d requests to %s %s; all: %v", len(got), method, path, all)
	}
	return got[0]
}

// jwt returns an unsigned token whose exp claim is at.
func jwt(sub string, at time.Time) string {
	claims, _ := json.Marshal(map[string]any{"sub": sub, "exp": at.Unix()})
	return "h." + base64.RawURLEncoding.EncodeToString(claims) + ".s"
}

// tenantPath is the path of the routes of the tenant acme.
const tenantPath = "/v1/tenants/acme"

// nsPath is the path of the routes of the namespace default of acme.
const nsPath = tenantPath + "/namespaces/default"

// login stores the profile default of h, logged in to f with a token that
// lasts an hour and the API key tk_good.
func (h *harness) login(f *fakeAPI) string {
	h.t.Helper()
	token := jwt("apikey:1", h.now.Add(time.Hour))
	store := profile.NewStore(h.config)
	err := store.Save(context.Background(), profile.DefaultName,
		profile.Profile{APIURL: f.srv.URL, Tenant: "acme", TokenURL: f.srv.URL + "/v1/oauth2/token"},
		profile.Credential{APIKey: "tk_good", Token: token, TokenExpiresAt: h.now.Add(time.Hour).Unix()})
	if err != nil {
		h.t.Fatal(err)
	}
	return token
}

// tikti makes f a Tikti that exchanges the key tk_good, and no other, for
// token.
func (f *fakeAPI) tikti(token string) {
	f.onJSON(http.MethodGet, "/v1/auth/provider", http.StatusOK, map[string]string{
		"provider": "tikti", "issuer": f.srv.URL, "token_url": f.srv.URL + "/v1/oauth2/token", "audience": "sous",
	})
	f.mu.Lock()
	defer f.mu.Unlock()
	f.apiKey = "tk_good"
	f.routes["POST /v1/oauth2/token"] = answer{status: http.StatusOK, body: `{"access_token":"` + token + `","expires_in":600,"token_type":"Bearer"}`}
}

// bearer is the token a request carried.
func (r seenRequest) bearer() string {
	return strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
}
